// SPDX-License-Identifier: GPL-3.0-only
import { useId, useRef, useState } from "react";
import {
  Box, Button, ButtonBase, Chip, MenuItem, Paper, Stack, TextField, Typography, useTheme,
} from "@mui/material";
import { useShell } from "../Shell";
import { workflowId } from "./workflow-api";
import type { CatalogItem, Edge, Node, Workflow } from "./workflow-api";

const card = { width: 152, height: 56 };
export const nodeTypes = ["script", "approval", "agent", "sop"] as const;

export function workflowPosition(node: Node, index: number) {
  const { x, y } = node.position ?? {};
  return typeof x === "number" && typeof y === "number" && Number.isFinite(x) && Number.isFinite(y)
    ? { x, y } : { x: 32 + (index % 3) * 196, y: 32 + Math.floor(index / 3) * 104 };
}

export function WorkflowCanvas({ flow, selected, select, move }: {
  flow: Workflow; selected?: string; select(id: string): void;
  move?: (id: string, position: { x: number; y: number }) => void;
}) {
  const { t } = useShell();
  const theme = useTheme();
  const arrow = useId();
  const [dragged, setDragged] = useState<{ id: string; x: number; y: number }>();
  const drag = useRef<{ id: string; at: { x: number; y: number }; startX: number; startY: number }>(undefined);
  const positioned = flow.nodes.map((node, index) => ({ node, ...workflowPosition(node, index) }));
  // Older documents may have every node at (0, 0) before the first layout.
  const allCoincident = positioned.length > 1 && positioned.every(x => x.x === positioned[0].x && x.y === positioned[0].y);
  const entries = positioned.map(({ node, x, y }, index) => ({
    node, x: dragged?.id === node.id ? dragged.x : allCoincident ? 32 + index % 3 * 196 : x,
    y: dragged?.id === node.id ? dragged.y : allCoincident ? 32 + Math.floor(index / 3) * 104 : y,
  }));
  const offsetX = 30 - Math.min(0, ...positioned.map(item => item.x));
  const offsetY = 30 - Math.min(0, ...positioned.map(item => item.y));
  const width = Math.max(320, ...entries.map(item => item.x + offsetX + card.width + 32));
  const height = Math.max(275, ...entries.map(item => item.y + offsetY + card.height + 30));
  const byId = new Map(entries.map(item => [item.node.id, item]));
  return (
    <Paper variant="outlined" component="section" aria-label={t("工作流画布", "Workflow canvas")}
      sx={{ minWidth: 0, overflow: "auto", maxHeight: 560, bgcolor: "background.default",
        backgroundImage: `radial-gradient(${theme.palette.divider} 1px, transparent 1px)`, backgroundSize: "16px 16px" }}>
      {!entries.length && <Typography sx={{ p: 2 }} color="text.secondary">{t("添加节点以开始设计。", "Add a node to begin.")}</Typography>}
      <Box sx={{ position: "relative", width, height }}>
        <svg aria-hidden="true" width={width} height={height} style={{ position: "absolute", inset: 0 }}>
          <defs><marker id={arrow} markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto"><path d="M0 0L8 4L0 8Z" fill={theme.palette.primary.main} /></marker></defs>
          {flow.edges.map(edge => {
            const source = byId.get(edge.source), target = byId.get(edge.target);
            if (!source || !target) return null;
            const x1 = source.x + offsetX + card.width, y1 = source.y + offsetY + card.height / 2;
            const x2 = target.x + offsetX, y2 = target.y + offsetY + card.height / 2;
            const bend = Math.max(Math.abs(x2 - x1) / 2, 40);
            return <path key={edge.id} d={`M${x1} ${y1} C${x1 + bend} ${y1} ${x2 - bend} ${y2} ${x2} ${y2}`}
              fill="none" stroke={theme.palette.primary.main} strokeWidth="1.5" markerEnd={`url(#${arrow})`} />;
          })}
        </svg>
        {entries.map(({ node, x, y }) => (
          <ButtonBase key={node.id} aria-pressed={selected === node.id} onClick={() => select(node.id)}
            onPointerDown={event => {
              if (!move || event.button !== 0) return;
              drag.current = { id: node.id, at: { x, y }, startX: event.clientX, startY: event.clientY };
              event.currentTarget.setPointerCapture(event.pointerId);
            }}
            onPointerMove={event => {
              const origin = drag.current;
              if (!origin || origin.id !== node.id) return;
              const dx = event.clientX - origin.startX, dy = event.clientY - origin.startY;
              if (!dragged && Math.abs(dx) + Math.abs(dy) < 5) return;
              setDragged({ id: node.id, x: Math.max(-offsetX + 4, origin.at.x + dx), y: Math.max(-offsetY + 4, origin.at.y + dy) });
            }}
            onPointerUp={() => {
              drag.current = undefined;
              if (dragged) move?.(node.id, { x: Math.round(dragged.x), y: Math.round(dragged.y) });
              setDragged(undefined);
            }}
            onPointerCancel={() => { drag.current = undefined; setDragged(undefined); }}
            sx={{ ...card, position: "absolute", left: x + offsetX, top: y + offsetY, textAlign: "left", justifyContent: "start", p: 1.25,
              touchAction: move ? "none" : "auto", cursor: move ? "grab" : "pointer", border: 1,
              borderColor: selected === node.id ? "primary.main" : "divider", borderRadius: 1, bgcolor: "background.paper",
              "&:focus-visible": { outline: "2px solid", outlineColor: "primary.main", outlineOffset: 2 } }}>
            <Box sx={{ minWidth: 0 }}>
              <Typography variant="caption" color="primary" sx={{ display: "block" }}>{node.type}</Typography>
              <Typography noWrap variant="body2">{node.name || node.id}</Typography>
            </Box>
          </ButtonBase>
        ))}
      </Box>
    </Paper>
  );
}

export function NodeProperties({ flow, node, roles, availableLoops, editable, change, remove }: {
  flow: Workflow; node: Node; roles: CatalogItem[]; availableLoops: Workflow[]; editable: boolean;
  change(patch: Partial<Node>): void; remove(): void;
}) {
  const { t } = useShell();
  const text = (key: string) => typeof node[key] === "string" ? String(node[key]) : "";
  const options = flow.nodes.filter(item => item.id !== node.id);
  const pos = workflowPosition(node, flow.nodes.indexOf(node));
  return (
    <Paper variant="outlined" component="aside" sx={{ p: 2, minWidth: 0 }}>
      <Stack spacing={1.5}>
        <Stack direction="row" sx={{ justifyContent: "space-between", alignItems: "center" }}>
          <Typography component="h3" variant="h6">{t("节点属性", "Node properties")}</Typography>
          <Chip size="small" label={node.type} />
        </Stack>
        <TextField size="small" label={t("节点名称", "Node name")} value={node.name} disabled={!editable}
          onChange={event => change({ name: event.target.value })} />
        {(node.type === "script" || node.type === "command") && <>
          <TextField size="small" select label={t("脚本语言", "Script language")} value={node.scriptLanguage || "shell"} disabled={!editable}
            onChange={event => change({ scriptLanguage: event.target.value === "python" ? "python" : "shell" })}>
            <MenuItem value="shell">Shell</MenuItem><MenuItem value="python">Python</MenuItem>
          </TextField>
          <TextField label={t("脚本", "Script")} multiline minRows={5} maxRows={14} value={node.script ?? node.command ?? ""} disabled={!editable}
            slotProps={{ input: { sx: { fontFamily: "monospace" } } }}
            onChange={event => change(node.type === "command" ? { command: event.target.value } : { script: event.target.value })} />
        </>}
        {node.type === "approval" && <TextField label={t("审批要求", "Approval instructions")} multiline minRows={3}
          value={text("taskPrompt")} disabled={!editable} onChange={event => change({ taskPrompt: event.target.value })} />}
        {node.type === "agent" && <TextField size="small" select label={t("Agent 角色", "Agent role")} value={node.agentId ?? ""}
          disabled={!editable} onChange={event => change({ agentId: event.target.value })}>
          <MenuItem value="">{t("选择角色", "Choose a role")}</MenuItem>
          {node.agentId && !roles.some(role => role.id === node.agentId) && <MenuItem value={node.agentId}>{node.agentId}</MenuItem>}
          {roles.map(role => <MenuItem key={role.id} value={role.id}>{role.name}</MenuItem>)}
        </TextField>}
        {node.type === "sop" && <TextField size="small" select label={t("子 LOOP", "Nested LOOP")} value={text("sopWorkflowId")}
          disabled={!editable} onChange={event => change({ sopWorkflowId: event.target.value })}>
          <MenuItem value="">{t("选择 LOOP", "Choose a LOOP")}</MenuItem>
          {text("sopWorkflowId") && !availableLoops.some(item => item.id === text("sopWorkflowId")) &&
            <MenuItem value={text("sopWorkflowId")}>{text("sopWorkflowId")}</MenuItem>}
          {availableLoops.filter(item => item.id !== flow.id).map(item => <MenuItem value={item.id} key={item.id}>{item.name}</MenuItem>)}
        </TextField>}
        <TextField size="small" select label={t("打回节点", "Rework target")} value={text("rejectTo")} disabled={!editable}
          onChange={event => change({ rejectTo: event.target.value })}>
          <MenuItem value="">{t("无", "None")}</MenuItem>
          {options.map(item => <MenuItem value={item.id} key={item.id}>{item.name}</MenuItem>)}
        </TextField>
        <Stack direction="row" spacing={1}>
          <TextField fullWidth size="small" type="number" label={t("最大尝试", "Max attempts")} value={node.maxAttempts ?? 0} disabled={!editable}
            slotProps={{ htmlInput: { min: 0 } }} onChange={e => change({ maxAttempts: Number(e.target.value) })} />
          <TextField fullWidth size="small" type="number" label={t("最大返工", "Max reworks")} value={node.maxReworks ?? 0} disabled={!editable}
            slotProps={{ htmlInput: { min: 0 } }} onChange={e => change({ maxReworks: Number(e.target.value) })} />
        </Stack>
        <Stack direction="row" spacing={1}>
          {(["x", "y"] as const).map(axis => <TextField fullWidth key={axis} type="number" size="small" label={axis.toUpperCase()}
            value={pos[axis]} disabled={!editable} onChange={e => change({ position: { ...pos, [axis]: Number(e.target.value) } })} />)}
        </Stack>
        {editable && <Button color="error" onClick={remove}>{t("删除节点", "Remove node")}</Button>}
      </Stack>
    </Paper>
  );
}

export function WorkflowEdges({ flow, editable, change }: { flow: Workflow; editable: boolean; change(edges: Edge[]): void }) {
  const { t } = useShell();
  const [source, setSource] = useState("");
  const [target, setTarget] = useState("");
  const names = new Map(flow.nodes.map(node => [node.id, node.name]));
  const valid = source !== target && names.has(source) && names.has(target) &&
    !flow.edges.some(edge => edge.source === source && edge.target === target);
  return (
    <Paper variant="outlined" component="section" aria-label={t("连线", "Connections")} sx={{ p: 2 }}>
      <Stack spacing={1}>
        <Typography component="h3" variant="h6">{t("连线", "Connections")}</Typography>
        {flow.edges.map(edge => <Stack key={edge.id} direction="row" spacing={1} sx={{ alignItems: "center", justifyContent: "space-between" }}>
          <Typography variant="body2">{names.get(edge.source) || edge.source} → {names.get(edge.target) || edge.target}{edge.when && edge.when !== "success" ? ` (${edge.when})` : ""}</Typography>
          {editable && <Button color="error" size="small" onClick={() => change(flow.edges.filter(item => item.id !== edge.id))}>{t("移除连线", "Remove connection")}</Button>}
        </Stack>)}
        {editable && <Stack direction={{ xs: "column", sm: "row" }} spacing={1}>
          <TextField select fullWidth size="small" label={t("起点", "Source node")} value={names.has(source) ? source : ""} onChange={e => setSource(e.target.value)}>
            <MenuItem value="">{t("选择起点", "Choose source")}</MenuItem>
            {flow.nodes.map(node => <MenuItem key={node.id} value={node.id}>{node.name}</MenuItem>)}
          </TextField>
          <TextField select fullWidth size="small" label={t("终点", "Target node")} value={names.has(target) ? target : ""} onChange={e => setTarget(e.target.value)}>
            <MenuItem value="">{t("选择终点", "Choose target")}</MenuItem>
            {flow.nodes.map(node => <MenuItem key={node.id} value={node.id}>{node.name}</MenuItem>)}
          </TextField>
          <Button disabled={!valid} onClick={() => {
            change([...flow.edges, { id: workflowId("edge"), source, target, when: "success" }]);
            setSource(""); setTarget("");
          }}>{t("添加连线", "Add connection")}</Button>
        </Stack>}
      </Stack>
    </Paper>
  );
}
