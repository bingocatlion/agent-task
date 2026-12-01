// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useId, useRef, useState } from "react";
import { Alert, Box, Button, Dialog, DialogActions, DialogContent, DialogTitle, Stack } from "@mui/material";
import { useShell } from "../Shell";
import { applyWorkflowOutline, workflowOutline } from "./workflow-api";
import type { Workflow } from "./workflow-api";

const protocol = "agentflow-sop-designer-";

export function WorkflowAssistant({ flow, projectId, close, apply }: {
  flow: Workflow; projectId: string; close(): void; apply(next: Workflow): void;
}) {
  const { t } = useShell();
  const title = useId();
  const frame = useRef<HTMLIFrameElement>(null);
  const [proposal, setProposal] = useState<Workflow>();
  const [roleNotice, setRoleNotice] = useState(false);
  useEffect(() => {
    const receive = (event: MessageEvent) => {
      const target = frame.current?.contentWindow;
      if (!target || event.source !== target || event.origin !== location.origin || !event.data) return;
      const data = event.data as { type?: string; requestId?: string; draft?: unknown; projectId?: string; workflowId?: string };
      if (data.type === protocol + "begin" && typeof data.requestId === "string") {
        target.postMessage({ type: protocol + "begun", requestId: data.requestId, ok: true,
          projectId, workflowId: flow.id, canvas: flow }, location.origin);
      }
      if (data.type === protocol + "place" && workflowOutline(data.draft)) {
        const existing = new Map(flow.nodes.map(node => [node.id, node]));
        const proposal = data.draft;
        setProposal(applyWorkflowOutline(flow, { ...proposal,
          nodes: proposal.nodes.map(node => ({ ...existing.get(node.id), ...node })),
        }));
      }
      if (data.type === protocol + "role" && data.projectId === projectId && data.workflowId === flow.id) setRoleNotice(true);
    };
    window.addEventListener("message", receive);
    return () => window.removeEventListener("message", receive);
  }, [flow, projectId]);
  const src = "/chatbot/?" + new URLSearchParams({ surface: "sop-designer", projectId, workflowId: flow.id });
  return <Dialog open fullWidth maxWidth="md" onClose={close} aria-labelledby={title}>
    <DialogTitle id={title}>{t("AI 编排助手", "AI workflow assistant")}</DialogTitle>
    <DialogContent>
      <Stack spacing={1}>
        {proposal && <Alert severity="warning" action={<Button color="inherit" onClick={() => apply(proposal)}>
          {t("替换画布草稿", "Replace canvas draft")}
        </Button>}>{t("确认将建议应用到当前画布草稿。", "Confirm applying the proposed changes to this canvas draft.")}</Alert>}
        {roleNotice && <Alert severity="info" action={<Button color="inherit" href="/#/agents" target="_blank" rel="noopener">
          {t("打开角色管理", "Open role management")}
        </Button>}>{t("角色配置可在角色管理中复核。", "Review role configuration in role management.")}</Alert>}
        <Box component="iframe" ref={frame} title={t("AI 编排对话", "AI workflow conversation")} src={src}
          sx={{ width: "100%", height: "min(58vh, 540px)", border: 1, borderColor: "divider", borderRadius: 1 }} />
      </Stack>
    </DialogContent>
    <DialogActions><Button onClick={close}>{t("关闭", "Close")}</Button></DialogActions>
  </Dialog>;
}
