// SPDX-License-Identifier: GPL-3.0-only
import { useRef, useState } from "react";
import { Alert, Button, Card, CardContent, Dialog, DialogActions, DialogContent, DialogTitle, Divider, MenuItem, Stack, TextField, Typography } from "@mui/material";
import type { HubApi, HubRuleBinding, HubRuleBlockKey, HubRuleFile, HubRuleManagement, HubRuleSetSelection, HubRuleVariables } from "@mantis/sdk";
import { errorMessage, parseRuleRelease, RuleBlockForm, ruleVariableObject } from "./RuleBlockForm";

export function useRuleEditRequestIDs() {
  const pending = useRef(new Map<string, string>());
  return (operation: string, input: object) => {
    const key = JSON.stringify([operation, input]);
    const id = pending.current.get(key) ?? crypto.randomUUID();
    pending.current.set(key, id);
    return id;
  };
}

export function RuleProjectSettings({ api, project, repository, management, owner, reload }: {
  api: HubApi; project: string; repository: string; management: HubRuleManagement; owner: boolean; reload(): void;
}) {
  const [binding, setBinding] = useState<HubRuleBinding | "new">();
  const [override, setOverride] = useState<HubRuleFile | "new">();
  const [variables, setVariables] = useState<HubRuleVariables>();
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const library = new Map(management.editable_rule_sets.map((item) => [item.rule_set, item]));
  const coords = { project, repository_id: repository || undefined };

  async function editOverride(key: HubRuleBlockKey) {
    setError("");
    setLoading(true);
    try { setOverride(await api.projectRuleOverride({ ...coords, logical_path: key.logical_path, target: key.target })); }
    catch (err) { setError(errorMessage(err)); } finally { setLoading(false); }
  }

  return <Stack spacing={2}>
    {error && <Alert severity="error">{error}</Alert>}
    {owner && <Stack spacing={1.25}>
      <Stack direction="row" sx={{ alignItems: "center", justifyContent: "space-between", gap: 2 }}>
        <Typography variant="subtitle2">规则集引用</Typography>
        <Button disabled={!management.editable_rule_sets.some((item) => item.release > 0)} onClick={() => setBinding("new")}>引用规则集</Button>
      </Stack>
      {management.bindings.length === 0 && <Typography color="text.secondary">此范围尚无显式引用。</Typography>}
      {management.bindings.map((item) => (
        <Card key={item.rule_set} variant="outlined"><CardContent>
          <Stack direction="row" spacing={1} sx={{ alignItems: "center", justifyContent: "space-between" }}>
            <Stack>
              <Typography variant="subtitle2">{library.get(item.rule_set)?.name ?? item.rule_set}</Typography>
              <Typography color="text.secondary" variant="body2">{item.pinned_release ? `固定 v${item.pinned_release}` : "跟随最新"} · 优先级 {item.priority ?? 0}</Typography>
            </Stack>
            <Button aria-label={`编辑引用 ${library.get(item.rule_set)?.name ?? item.rule_set}`} onClick={() => setBinding(item)}>编辑引用</Button>
          </Stack>
        </CardContent></Card>
      ))}
    </Stack>}
    {management.can_edit_overrides && <Stack spacing={1.25}>
      {owner && <Divider />}
      <Stack direction="row" sx={{ alignItems: "center", justifyContent: "space-between", gap: 2 }}>
        <Typography variant="subtitle2">规则覆盖</Typography>
        <Button disabled={loading} onClick={() => setOverride("new")}>新建规则覆盖</Button>
      </Stack>
      {management.overrides.length === 0 && <Typography color="text.secondary">此范围尚无规则覆盖。</Typography>}
      {management.overrides.map((item) => (
        <Card key={JSON.stringify([item.logical_path, item.target])} variant="outlined"><CardContent>
          <Stack direction="row" spacing={1} sx={{ alignItems: "center", justifyContent: "space-between" }}>
            <Stack sx={{ minWidth: 0, overflowWrap: "anywhere" }}>
              <Typography variant="subtitle2">{item.logical_path}</Typography>
              <Typography color="text.secondary" variant="body2">{item.target} · v{item.version}</Typography>
            </Stack>
            <Button aria-label={`编辑覆盖 ${item.logical_path} ${item.target}`} disabled={loading} onClick={() => void editOverride(item)}>编辑覆盖</Button>
          </Stack>
        </CardContent></Card>
      ))}
    </Stack>}
    {owner && management.variables && !repository && <>
      <Divider />
      <Stack direction="row" sx={{ alignItems: "center", justifyContent: "space-between", gap: 2 }}>
        <Typography variant="subtitle2">项目模板变量</Typography>
        <Button onClick={() => setVariables(management.variables)}>编辑变量</Button>
      </Stack>
    </>}
    {binding && owner && <RuleBindingForm api={api} coords={coords} source={binding === "new" ? undefined : binding}
      choices={management.editable_rule_sets.filter((item) => item.release > 0)} reload={reload} close={() => setBinding(undefined)} />}
    {override && management.can_edit_overrides && <RuleOverrideForm api={api} coords={coords}
      source={override === "new" ? undefined : override} reload={reload} close={() => setOverride(undefined)} />}
    {variables && owner && <RuleVariablesForm api={api} project={project} source={variables} close={() => setVariables(undefined)} reload={reload} />}
  </Stack>;
}

function RuleOverrideForm({ api, coords, source, reload, close }: {
  api: HubApi; coords: Pick<HubRuleBinding, "project" | "repository_id">; source?: HubRuleFile; reload(): void; close(): void;
}) {
  const requestID = useRuleEditRequestIDs();
  return <RuleBlockForm override source={source} close={close} save={async (block, expected_version) => {
    const input = { ...block, ...coords, expected_version };
    await api.saveRuleOverride({ ...input, request_id: requestID("override", input) });
    reload();
  }} />;
}

function RuleBindingForm({ api, coords, source, choices, reload, close }: {
  api: HubApi; coords: Pick<HubRuleBinding, "project" | "repository_id">; source?: HubRuleBinding;
  choices: HubRuleSetSelection[]; reload(): void; close(): void;
}) {
  const [set, setRuleSet] = useState(source?.rule_set ?? "");
  const [pinned, setPinned] = useState(source?.pinned_release?.toString() ?? "");
  const [priority, setPriority] = useState((source?.priority ?? 0).toString());
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [remove, setRemove] = useState(false);
  const requestID = useRuleEditRequestIDs();
  const latest = choices.find((item) => item.rule_set === set)?.release ?? 0;
  const submit = async () => {
    const release = parseRuleRelease(pinned, latest);
    const rank = Number(priority);
    if (!set || (pinned !== "" && release === undefined) || !Number.isSafeInteger(rank)) {
      setError("请选择已发布的规则集，并填写有效的发布版本和整数优先级。");
      return;
    }
    setBusy(true); setError("");
    try {
      const input = { ...coords, rule_set: set, pinned_release: release, priority: rank,
        expected_binding: source ? { exists: true, priority: source.priority, pinned_release: source.pinned_release } : { exists: false } };
      await api.bindRuleSet({ ...input, request_id: requestID("bind", input) });
      reload(); close();
    } catch (err) { setError(errorMessage(err)); } finally { setBusy(false); }
  };
  return <Dialog open fullWidth maxWidth="sm" onClose={busy ? undefined : close} aria-labelledby="rule-binding-form-title">
    <DialogTitle id="rule-binding-form-title">{source ? "编辑规则集引用" : "引用规则集"}</DialogTitle>
    <DialogContent dividers>
      <Stack component="form" id="rule-binding-form" spacing={2} onSubmit={(event) => { event.preventDefault(); void submit(); }}>
        {error && <Alert severity="error">{error}</Alert>}
        <TextField select label="引用规则集" value={set} disabled={busy || !!source} onChange={(event) => { setRuleSet(event.target.value); setPinned(""); }}>
          <MenuItem value="" disabled>请选择规则集</MenuItem>
          {choices.map((item) => <MenuItem key={item.rule_set} value={item.rule_set}>{item.name}</MenuItem>)}
        </TextField>
        <TextField type="number" label="固定发布版本" helperText={latest ? `留空时跟随最新。当前最新为 v${latest}。` : "留空时跟随最新。"}
          value={pinned} disabled={busy || !set} onChange={(event) => setPinned(event.target.value)} slotProps={{ htmlInput: { min: 1, max: latest, step: 1 } }} />
        <TextField type="number" label="规则优先级" helperText="在同一层内，数字越小越先应用。" value={priority} disabled={busy}
          onChange={(event) => setPriority(event.target.value)} slotProps={{ htmlInput: { step: 1 } }} />
      </Stack>
    </DialogContent>
    <DialogActions>
      {source && <Button color="error" sx={{ mr: "auto" }} onClick={() => setRemove(true)} disabled={busy}>移除引用</Button>}
      <Button onClick={close} disabled={busy}>取消</Button><Button type="submit" form="rule-binding-form" variant="contained" disabled={busy || !set}>保存引用</Button>
    </DialogActions>
    {remove && source && <Dialog open onClose={busy ? undefined : () => setRemove(false)} aria-labelledby="remove-rule-binding-title">
      <DialogTitle id="remove-rule-binding-title">移除规则集引用</DialogTitle>
      <DialogContent><Stack spacing={1}>{error && <Alert severity="error">{error}</Alert>}<Typography>移除此范围的显式引用后，继承的规则集仍会生效。</Typography></Stack></DialogContent>
      <DialogActions><Button disabled={busy} onClick={() => setRemove(false)}>取消</Button><Button color="error" disabled={busy} onClick={async () => {
        setBusy(true); setError("");
        try { await api.unbindRuleSet({ ...source, request_id: requestID("unbind", source) }); reload(); close(); }
        catch (err) { setError(errorMessage(err)); } finally { setBusy(false); }
      }}>确认移除</Button></DialogActions>
    </Dialog>}
  </Dialog>;
}

function RuleVariablesForm({ api, project, source, close, reload }: { api: HubApi; project: string; source: HubRuleVariables; close(): void; reload(): void }) {
  const [name, setName] = useState(source.name);
  const [body, setBody] = useState(JSON.stringify(source.variables, null, 2));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const requestID = useRuleEditRequestIDs();
  return <Dialog open fullWidth maxWidth="sm" onClose={busy ? undefined : close} aria-labelledby="rule-variable-form-title">
    <DialogTitle id="rule-variable-form-title">编辑项目模板变量</DialogTitle>
    <DialogContent dividers><Stack component="form" id="rule-variable-form" spacing={2} onSubmit={async (event) => {
      event.preventDefault(); setBusy(true); setError("");
      try {
        const input = { project, name: name.trim(), variables: ruleVariableObject(body), expected_revision: source.revision };
        await api.updateRuleVariables({ ...input, request_id: requestID("variables", input) });
        reload(); close();
      } catch (err) { setError(errorMessage(err)); } finally { setBusy(false); }
    }}>
      {error && <Alert severity="error">{error}</Alert>}
      <TextField label="项目显示名称" value={name} disabled={busy} onChange={(event) => setName(event.target.value)} />
      <TextField label="项目变量 JSON" multiline required minRows={5} maxRows={15} value={body} disabled={busy} onChange={(event) => setBody(event.target.value)} />
    </Stack></DialogContent>
    <DialogActions><Button onClick={close} disabled={busy}>取消</Button><Button type="submit" form="rule-variable-form" variant="contained" disabled={busy}>保存变量</Button></DialogActions>
  </Dialog>;
}
