import { useEffect, useRef, useState } from "react";
import {
  Alert,
  Button,
  MenuItem,
  Stack,
  TextField,
  Typography,
} from "@mui/material";
import { newRequestID } from "./taskPresentation";
import type { HubApi, HubPlan, HubTask } from "@mantis/sdk";

export function StageProgress({
  tasks,
  plans,
  api,
  owner,
  project,
  refresh,
}: {
  tasks: HubTask[];
  plans: HubPlan[];
  api: HubApi;
  owner: boolean;
  project: string;
  refresh(): void;
}) {
  const [target, setTarget] = useState("");
  const [id, setID] = useState("");
  const [name, setName] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [change, setChange] = useState("");
  const [file, setFile] = useState<File>();
  const [stageChoice, chooseStage] = useState("");
  const [preview, setPreview] =
    useState<Awaited<ReturnType<HubApi["previewMVPChecklist"]>>>();
  const [result, setResult] = useState("");
  const attempt = useRef({ key: "", id: "" });
  const [newID, setNewID] = useState("");
  const [newName, setNewName] = useState("");
  const [groups, setGroups] =
    useState<Awaited<ReturnType<HubApi["mvpStages"]>>>();
  useEffect(() => {
    const controller = new AbortController();
    const options = { signal: controller.signal };
    api
      .capabilities(options)
      .then((c) => (c.mvp_stages ? api.mvpStages(project, options) : undefined))
      .then((value) => {
        if (!controller.signal.aborted) setGroups(value);
      })
      .catch((err) => {
        if (!controller.signal.aborted) setError(String(err));
      });
    return () => controller.abort();
  }, [api, project, tasks]);
  async function save(inherit = false) {
    setBusy(true);
    setError("");
    try {
      await api.setMVPStage({
        project,
        ...(target.startsWith("p:")
          ? { change: target.slice(2) }
          : { task_id: target.slice(2) }),
        ...(inherit
          ? { inherit: true }
          : { stage: { id: id.trim(), name: name.trim() } }),
      });
      refresh();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }
  async function importChecklist() {
    if (!file || !change.trim()) return;
    setBusy(true);
    setError("");
    setResult("");
    try {
      if (preview) {
        const { import_id, manifest_sha256, expected_plan_version } = preview;
        const saved = await api.publishMVPChecklist({
          project,
          change: change.trim(),
          import_id,
          manifest_sha256,
          expected_plan_version,
        });
        setResult("已导入 " + saved.tasks.length + " 项任务");
        setPreview(undefined);
        attempt.current = { key: "", id: "" };
        refresh();
        return;
      }
      const stage =
        stageChoice === "@new"
          ? { id: newID.trim(), name: newName.trim() }
          : groups?.find((g) => g.stage?.id === stageChoice)?.stage;
      const input = {
        project,
        change: change.trim(),
        mvp_stage: stage ?? undefined,
        files: { "tasks.md": await file.text() },
      };
      const key = JSON.stringify(input);
      if (attempt.current.key !== key)
        attempt.current = { key, id: newRequestID("stage-import") };
      setPreview(
        await api.previewMVPChecklist({
          ...input,
          request_id: attempt.current.id,
        }),
      );
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }
  if (!groups && !error) return null;
  return (
    <Stack spacing={1.25}>
      <Typography variant="h6">MVP 阶段进度</Typography>
      {groups?.map((g) => (
        <Typography key={g.stage?.id ?? ""}>
          <strong>{g.stage?.name ?? "未分配阶段"}</strong>
          {" · 已审核完成 "}
          {g.reviewed}/{g.total}
          {" · 进行中 "}
          {g.doing}
          {" · 待审 "}
          {g.review}
          {" · 阻塞 "}
          {g.blocked}
          {" · 已回写 "}
          {g.synced}
        </Typography>
      ))}
      {owner && groups && (
        <Stack direction={{ xs: "column", md: "row" }} spacing={1}>
          <TextField
            select
            size="small"
            label="阶段归属对象"
            sx={{ minWidth: 180 }}
            value={target}
            onChange={(e) => setTarget(e.target.value)}
          >
            {plans.map((p) => (
              <MenuItem key={"p:" + p.change} value={"p:" + p.change}>
                计划 · {p.change}
              </MenuItem>
            ))}
            {tasks.map((t) => (
              <MenuItem key={"t:" + t.id} value={"t:" + t.id}>
                任务 · {t.title}
              </MenuItem>
            ))}
          </TextField>
          <TextField
            size="small"
            label="阶段 ID"
            value={id}
            onChange={(e) => setID(e.target.value)}
          />
          <TextField
            size="small"
            label="阶段名称"
            value={name}
            onChange={(e) => setName(e.target.value)}
          />
          <Button
            disabled={busy || !target || !id.trim() || !name.trim()}
            onClick={() => save()}
          >
            保存归属
          </Button>
          {target.startsWith("t:") && (
            <Button disabled={busy} onClick={() => save(true)}>
              恢复继承
            </Button>
          )}
        </Stack>
      )}
      {owner && groups && (
        <Stack spacing={1}>
          <Typography variant="subtitle2">导入 OpenSpec 清单</Typography>
          <TextField
            label="OpenSpec change"
            size="small"
            value={change}
            disabled={busy || !!preview}
            onChange={(e) => setChange(e.target.value)}
          />
          <TextField
            select
            label="导入阶段"
            size="small"
            value={stageChoice}
            disabled={busy || !!preview}
            onChange={(e) => chooseStage(e.target.value)}
          >
            <MenuItem value="">保留原归属（新计划未分配）</MenuItem>
            {groups.flatMap((g) =>
              g.stage
                ? [
                    <MenuItem key={g.stage.id} value={g.stage.id}>
                      {g.stage.name}
                    </MenuItem>,
                  ]
                : [],
            )}
            <MenuItem value="@new">指定阶段 ID 和名称</MenuItem>
          </TextField>
          {stageChoice === "@new" && (
            <>
              <TextField
                label="导入阶段 ID"
                value={newID}
                disabled={busy || !!preview}
                onChange={(e) => setNewID(e.target.value)}
              />
              <TextField
                label="导入阶段名称"
                value={newName}
                disabled={busy || !!preview}
                onChange={(e) => setNewName(e.target.value)}
              />
            </>
          )}
          <input
            aria-label="tasks.md 文件"
            type="file"
            accept=".md,text/markdown"
            disabled={busy || !!preview}
            onChange={(e) => setFile(e.target.files?.[0])}
          />
          <Button
            disabled={
              busy ||
              !file ||
              !change.trim() ||
              (stageChoice === "@new" && (!newID.trim() || !newName.trim()))
            }
            onClick={importChecklist}
          >
            {preview
              ? "确认导入 " + preview.tasks.length + " 项任务"
              : "预览清单"}
          </Button>
          {preview && (
            <Button disabled={busy} onClick={() => setPreview(undefined)}>
              返回编辑
            </Button>
          )}
          {result && <Alert severity="success">{result}</Alert>}
        </Stack>
      )}
      {error && <Alert severity="error">{error}</Alert>}
    </Stack>
  );
}
