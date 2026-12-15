// SPDX-License-Identifier: GPL-3.0-only
// Runs in the genuine Tauri team child view. The native driver only moves
// through the normal Portal controls and collects this fixture's receipt.
(fixture, phase, saved) => {
  const base = new URL(fixture.base);
  if (location.origin !== base.origin || location.pathname !== base.pathname) {
    return JSON.stringify({ awaiting: "team URL" });
  }
  const state = window.mantisScheduleAcceptance ??= {};
  const text = element => element?.textContent.trim();
  const elements = (selector, root = document) => [...root.querySelectorAll(selector)].filter(element =>
    element.getClientRects().length > 0 && !element.closest('[aria-hidden="true"]'));
  const pending = awaiting => JSON.stringify({
    awaiting,
    dialogs: elements('[role="dialog"]').length,
    menus: elements('[role="listbox"]').length,
    options: elements('[role="option"]').length,
    alerts: elements('[role="alert"]').length,
  });
  const matchText = (selector, labels, root) => elements(selector, root).find(element => labels.includes(text(element)));
  const button = (labels, root) => elements("button", root).find(element => !element.disabled && labels.includes(text(element)));
  const labelText = element => text(element)?.replace(/\s*\*$/, "");
  const field = (labels, root) => elements("label", root).find(element => labels.includes(labelText(element)));
  const input = (labels, root) => field(labels, root)?.control;
  const chooser = (labels, dialog) => elements('[role="combobox"]', dialog).find(element => {
    // A non-native MUI Select labels its combobox with an ARIA reference
    // to an ID-bearing div. The name and Cron textboxes use HTML labels.
    const ids = element.getAttribute("aria-labelledby")?.trim().split(/\s+/) ?? [];
    return ids.some(id => {
      const label = document.getElementById(id);
      return label && label !== element && dialog.contains(label) && labels.includes(labelText(label));
    });
  });
  const fill = (element, value) => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set.call(element, value);
    element.dispatchEvent(new Event("input", { bubbles: true }));
  };
  const fail = step => state.failure = step;
  const once = (step, action) => {
    if (state[step]) return;
    state[step] = true;
    state.step = step;
    action();
  };
  const asyncStep = (step, action) => once(step, () => { void action().catch(() => fail(step)); });
  const signOut = button(["退出", "Sign out"]);
  const login = button(["登录", "Sign in"]);
  if (state.failure) return JSON.stringify({ failure: state.failure });
  if (phase === "logout") {
    if (signOut) once("owner logout", () => signOut.click());
    return login ? JSON.stringify({ complete: true }) : pending("owner logout");
  }
  const ready = phase + " ready";
  if (!state[ready]) {
    if (login) {
      const user = input(["执行账号", "Execution account"]);
      const password = input(["密码", "Password"]);
      if (user && password) once(phase + " login", () => {
        fill(user, fixture.account.login);
        fill(password, fixture.account.password);
        login.click();
      });
      return pending("team login");
    }
    if (!signOut) return pending("team session");
    const expectedHash = new URL(fixture.pageURL).hash;
    if (location.hash !== expectedHash) {
      once(phase + " schedule route", () => { location.hash = expectedHash; });
      return pending("schedule route");
    }
    if (!matchText("h2", ["项目定时触发", "Project schedule triggers"])) return pending("schedule page");
  }
  // MUI hides the surrounding application from the accessibility tree while
  // the schedule dialog or its select menu is open. Once verified, the
  // session and page preconditions must not block interaction with that modal.
  const projectId = fixture.projectId;
  const operation = async call => {
    const timeout = new AbortController();
    const timer = setTimeout(() => timeout.abort(), 8000);
    try {
      return await state.sdk.fetchExecutionOperation(base.href,
        JSON.stringify({ operation: "operations", call }), timeout.signal);
    } finally {
      clearTimeout(timer);
    }
  };
  const read = async call => {
    const response = await operation(call);
    if (response.status !== 200) throw new Error("unexpected operation status");
    return response.json();
  };
  const scheduleInput = {
    name: fixture.scheduleName, workflowId: fixture.workflowId, runnerId: fixture.runnerId,
    cron: "15 8 * * 1", enabled: false,
  };
  const matchesSchedule = item => item.projectId === projectId && item.version === 1 &&
    Object.entries(scheduleInput).every(([key, value]) => item[key] === value);
  const list = () => read({ action: "listNativeProjectSchedules", projectId });
  const history = scheduleId => read({ action: "listNativeProjectScheduleOccurrences", projectId, scheduleId });
  const row = name => elements("tbody tr").find(tr => matchText("td", [name], tr));
  const historyTable = () => elements("table").find(table =>
    ["调度历史", "Schedule history"].includes(table.getAttribute("aria-label")));

  asyncStep(phase + " scoped Portal session and WASM", async () => {
    const sessionResponse = await fetch(new URL("api/mantis-portal/session", base));
    if (sessionResponse.status !== 200) throw new Error("team session unavailable");
    const session = await sessionResponse.json();
    if (!session.authenticated || session.login !== fixture.account.login ||
        session.projects.length !== 1 || session.projects[0].id !== projectId) {
      throw new Error("team session identity or scope mismatch");
    }
    const wasmURL = new URL("assets/" + fixture.wasmAsset, base).href;
    const resources = performance.getEntriesByType("resource");
    const module = resources.find(entry => {
      const url = new URL(entry.name);
      return url.origin === base.origin && url.pathname.startsWith(new URL("assets/", base).pathname) &&
        /\/mantis_execution-[^/]+\.js$/.test(url.pathname);
    });
    if (!module || !resources.some(entry => entry.name === wasmURL)) {
      throw new Error("team page did not load the expected WASM");
    }
    const wasm = await fetch(wasmURL);
    if (wasm.status !== 200 || !wasm.headers.get("Content-Type")?.startsWith("application/wasm")) {
      throw new Error("invalid Portal WASM response");
    }
    const digest = await crypto.subtle.digest("SHA-256", await wasm.arrayBuffer());
    state.wasmSha256 = [...new Uint8Array(digest)].map(byte => byte.toString(16).padStart(2, "0")).join("");
    if (state.wasmSha256 !== fixture.wasmSha256) throw new Error("Portal WASM digest mismatch");
    state.sdk = await import(module.name);
    const flags = await read({ action: "schedulerBootstrap" });
    if (flags.projectSchedulesEnabled !== true || flags.issueCalendarEnabled !== true || flags.schedulerEnabled !== false) {
      throw new Error("wrong schedule capabilities");
    }
    state[ready] = true;
  });
  if (!state[ready]) return pending("session WASM and bootstrap");

  if (phase === "owner") {
    if (state.ownerReceipt) return JSON.stringify(state.ownerReceipt);
    const created = row(fixture.scheduleName);
    if (created && state["save disabled schedule"]) {
      asyncStep("read saved definition", async () => {
        const definitions = await list();
        const found = definitions.filter(matchesSchedule);
        if (found.length !== 1 || !found[0].id ||
            (found[0].nextRunAt && !found[0].nextRunAt.startsWith("0001"))) {
          throw new Error("saved definition mismatch");
        }
        state.ownerReceipt = { scheduleId: found[0].id };
      });
      return pending("saved definition readback");
    }
    const choices = [
      ["published LOOP", ["已发布 LOOP", "Published LOOP"], fixture.workflowName],
      ["shared Runner", ["共享 Runner", "Shared Runner"], fixture.runnerName],
    ];
    const menu = elements('[role="listbox"]')[0];
    if (menu) {
      // MUI's menu portal can hide the underlying dialog from accessibility
      // while the select listbox is open.
      const choice = choices.find(([step]) => state[step] && !state[step + " option"]);
      const option = choice && matchText('[role="option"]', [choice[2]], menu);
      if (option) once(choice[0] + " option", () => option.click());
      return pending(choice ? choice[0] + " options" : "closing schedule menu");
    }
    const editor = elements('[role="dialog"]').find(dialog =>
      matchText("h2", ["项目调度配置", "Project schedule configuration"], dialog));
    const create = button(["新建调度", "Create schedule"]);
    if (!editor) {
      if (create && !state["save disabled schedule"]) once("open editor", () => create.click());
      return pending(state["save disabled schedule"] ? "saved schedule row" : "schedule editor");
    }
    const name = input(["名称", "Name"], editor);
    const cron = input(["Cron（北京时间）", "Cron (Beijing)"], editor);
    if (!name || !cron) return pending("schedule inputs");
    once("fill schedule fields", () => {
      fill(name, scheduleInput.name);
      fill(cron, scheduleInput.cron);
    });
    for (const [step, labels, choice] of choices) {
      const select = chooser(labels, editor);
      if (!select) return pending(step + " selector");
      if (text(select) === choice) continue;
      once(step, () => select.dispatchEvent(new MouseEvent("mousedown", { bubbles: true, button: 0 })));
      return pending(step + " selector");
    }
    const submit = button(["保存", "Save"], editor);
    const enabled = elements('[role="switch"]', editor)[0];
    if (submit && enabled && !enabled.checked && enabled.getAttribute("aria-checked") !== "true") {
      once("save disabled schedule", () => submit.click());
    }
    return pending(state["save disabled schedule"] ? "saved schedule row" : "schedule submit");
  }

  if (state.viewerReceipt) return JSON.stringify(state.viewerReceipt);
  const savedRow = row(fixture.scheduleName);
  const original = row(fixture.historyName);
  if (!savedRow || !original) return pending("viewer schedules");
  const writeLabels = ["编辑", "Edit", "立即运行", "Run now", "删除", "Delete", "启用", "Enable", "停用", "Disable"];
  if (matchText("button", ["新建调度", "Create schedule"]) ||
      [savedRow, original].some(item => matchText("button", writeLabels, item))) {
    return JSON.stringify({ failure: "viewer saw write controls" });
  }
  // Open the original history through the real viewer control and check that
  // the DOM and WASM operation agree on the skipped and dispatched slots.
  const open = button(["历史", "History"], original);
  if (open) once("viewer opened original history", () => open.click());
  const table = historyTable();
  if (!table || !matchText("td", ["已跳过", "Skipped"], table) ||
      !matchText("td", ["没有符合条件的待办需求", "No eligible pending issue"], table) ||
      !matchText("td", ["已派发", "Dispatched"], table)) return pending("viewer original history");
  asyncStep("viewer denied write and reconciled original history", async () => {
    const denied = await operation({ action: "saveNativeProjectSchedule", projectId, scheduleId: saved.scheduleId,
      input: { ...scheduleInput, name: "Viewer write must be denied", version: 1 } });
    if (denied.status !== 403) throw new Error("viewer write was not denied");
    const definitions = await list();
    const legacy = new URL("api/schedule-jobs", base).href;
    if (performance.getEntriesByType("resource").some(entry => entry.name === legacy)) {
      throw new Error("the native project used legacy schedule management");
    }
    const rows = await history(fixture.historyId);
    const skipped = rows.find(item => item.status === "skipped");
    const dispatched = rows.find(item => item.status === "succeeded");
    if (!definitions.some(item => item.id === saved.scheduleId && matchesSchedule(item)) ||
        (await history(saved.scheduleId)).length !== 0 || rows.length !== 2 ||
        !rows.every(item => item.id.schedule.projectId === projectId && item.id.schedule.scheduleId === fixture.historyId) ||
        skipped?.reason !== "no_eligible_issue" || skipped.issueId || skipped.taskId || skipped.runId ||
        !dispatched?.issueId || !dispatched.taskId || !dispatched.runId) {
      throw new Error("history or saved definition changed");
    }
    state.viewerReceipt = {
      surface: "tauri-wkwebview", projectId, scheduleId: saved.scheduleId,
      scheduleName: fixture.scheduleName, version: 1, scopedHistory: true, skipped: true,
      viewerStatus: denied.status, wasmSha256: state.wasmSha256,
    };
  });
  return pending("viewer denied write and readback");
}
