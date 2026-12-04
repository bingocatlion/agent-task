// SPDX-License-Identifier: GPL-3.0-only
import { useState } from "react";
import { Alert, Button, Checkbox, Dialog, DialogActions, DialogContent, DialogTitle, FormControlLabel, MenuItem, Stack, TextField } from "@mui/material";
import type { HubRuleBlock, HubRuleFile } from "@mantis/sdk";

const targets = { all: "全部客户端", codex: "Codex", claude: "Claude Code", cursor: "Cursor" };
const applyModes = { "": "随主规则文件加载", always: "始终加载", globs: "匹配文件路径", intelligent: "按描述选用", manual: "手动选用" };
const modes = { append: "追加", replace: "替换", remove: "屏蔽上层规则" };

export function RuleBlockForm({ source, override = false, save, close }: {
  source?: HubRuleFile;
  override?: boolean;
  save(block: Omit<HubRuleFile, "version">, expectedVersion: number): Promise<void>;
  close(): void;
}) {
  const [path, setPath] = useState(source?.logical_path ?? "");
  const [target, setTarget] = useState<HubRuleBlock["target"]>(source?.target ?? "all");
  const [body, setBody] = useState(source?.body ?? "");
  const [merge, setMerge] = useState(source?.merge_mode ?? "append");
  const [template, setTemplate] = useState(source?.template ?? false);
  const [labels, setLabels] = useState(source?.applies_to_labels?.join(", ") ?? "");
  const [apply, setApply] = useState<NonNullable<HubRuleBlock["apply_mode"]> | "">(source?.apply_mode ?? "");
  const [globs, setGlobs] = useState(source?.globs?.join("\n") ?? "");
  const [description, setDescription] = useState(source?.description ?? "");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const removed = merge === "remove";
  const title = override ? (source ? "编辑规则覆盖" : "新建规则覆盖") : (source ? "编辑规则文件" : "新建规则文件");

  async function submit() {
    setBusy(true);
    setError("");
    try {
      await save({
        logical_path: path.trim(), target, merge_mode: merge, body: removed ? "" : body, template: !removed && template,
        applies_to_labels: override ? undefined : labels.split(",").map((label) => label.trim()).filter(Boolean),
        apply_mode: removed ? undefined : apply || undefined,
        globs: !removed && apply === "globs" ? globs.split("\n").map((value) => value.trim()).filter(Boolean) : undefined,
        description: !removed && apply && apply !== "manual" ? description.trim() : undefined,
      }, source?.version ?? 0);
      close();
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog open fullWidth maxWidth="md" onClose={busy ? undefined : close} aria-labelledby="rule-block-form-title">
      <DialogTitle id="rule-block-form-title">{title}</DialogTitle>
      <DialogContent dividers>
        <Stack component="form" id="rule-block-form" spacing={2} onSubmit={(event) => { event.preventDefault(); void submit(); }}>
          {error && <Alert severity="error">{error}</Alert>}
          <TextField label="规则路径" value={path} onChange={(event) => setPath(event.target.value)} required disabled={!!source || busy} />
          <Stack direction={{ xs: "column", sm: "row" }} spacing={2}>
            <TextField select label="适用客户端" value={target} disabled={!!source || busy} fullWidth onChange={(event) => {
              const value = event.target.value as HubRuleBlock["target"];
              setTarget(value);
              if (value !== "cursor" && (apply === "manual" || apply === "intelligent")) setApply("");
            }}>
              {Object.entries(targets).map(([value, label]) => <MenuItem key={value} value={value}>{label}</MenuItem>)}
            </TextField>
            <TextField select label="合并方式" value={merge} fullWidth disabled={busy} onChange={(event) => setMerge(event.target.value as HubRuleBlock["merge_mode"])}>
              {Object.entries(modes).filter(([value]) => override || value !== "remove").map(([value, label]) => <MenuItem key={value} value={value}>{label}</MenuItem>)}
            </TextField>
          </Stack>
          {!override && <TextField label="任务标签" helperText="逗号分隔。留空时作为常规规则。" value={labels} onChange={(event) => setLabels(event.target.value)} disabled={!!source || busy} />}
          {!removed && <>
            <TextField select label="加载方式" value={apply} disabled={busy} onChange={(event) => setApply(event.target.value as typeof apply)}>
              {Object.entries(applyModes).filter(([value]) => target === "cursor" || (value !== "intelligent" && value !== "manual"))
                .map(([value, label]) => <MenuItem key={value} value={value}>{label}</MenuItem>)}
            </TextField>
            {apply === "globs" && <TextField multiline required label="路径匹配" helperText="每行一个仓库相对路径或 glob。" value={globs} onChange={(event) => setGlobs(event.target.value)} disabled={busy} />}
            {apply && apply !== "manual" && <TextField required={apply === "intelligent"} label="适用说明" value={description} onChange={(event) => setDescription(event.target.value)} disabled={busy} />}
            <FormControlLabel label="启用模板变量" control={<Checkbox checked={template} onChange={(event) => setTemplate(event.target.checked)} disabled={busy} />} />
            <TextField label="Markdown 正文" multiline minRows={8} maxRows={20} required value={body} onChange={(event) => setBody(event.target.value)} disabled={busy}
              sx={{ "& textarea": { fontFamily: "monospace" } }} />
          </>}
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={close} disabled={busy}>取消</Button>
        <Button type="submit" form="rule-block-form" variant="contained" disabled={busy}>{override ? "保存覆盖" : "保存草稿"}</Button>
      </DialogActions>
    </Dialog>
  );
}

export function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

export function parseRuleRelease(value: string, maximum: number): number | undefined {
  const release = Number(value);
  return Number.isSafeInteger(release) && release > 0 && release <= maximum ? release : undefined;
}

export function ruleVariableObject(value: string): Record<string, unknown> {
  const parsed: unknown = JSON.parse(value);
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("请输入 JSON 对象。");
  return parsed as Record<string, unknown>;
}
