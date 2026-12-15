// SPDX-License-Identifier: GPL-3.0-only
// Runs inside the real page via the acceptance-only native driver.
(fixture, phase) => {
  const button = (label, root = document) => [...root.querySelectorAll("button")]
    .find(element => element.textContent.trim() === label && !element.disabled);
  const input = (label, root = document) => [...root.querySelectorAll("label")]
    .find(element => element.textContent.trim().replace(/\s*\*$/, "") === label)?.control;
  const fill = (element, value) => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set.call(element, value);
    element.dispatchEvent(new Event("input", { bubbles: true }));
  };
  const once = (action, run) => {
    const key = phase + ":" + action;
    if (window.mantisAcceptanceStep !== key) {
      window.mantisAcceptanceStep = key;
      run();
    }
  };
  if (phase === "local-before" || phase === "local-return") {
    const localTask = document.body.innerText.includes("Local project isolation proof");
    const teamTask = document.body.innerText.includes("Verify 19 + 23");
    return localTask && !teamTask && button("团队工作台") ? phase : "";
  }
  if (phase.startsWith("open-")) {
    const address = phase === "open-other" ? fixture.foreignBase
      : phase === "open-return" ? fixture.base : fixture.runLink;
    const workspace = button("团队工作台");
    const dialog = document.querySelector("[role=dialog]");
    if (workspace && !dialog) once("open", () => workspace.click());
    const addressField = dialog && input("团队地址", dialog);
    const confirm = dialog && button("打开", dialog);
    if (addressField && confirm) once("submit", () => {
      fill(addressField, address);
      confirm.click();
    });
    return "";
  }

  const gate = [...document.querySelectorAll("article")]
    .find(element => element.querySelector("h3")?.textContent.trim() === fixture.gateName);
  const heading = Boolean(gate);
  const approve = button("批准节点");
  const signOut = button("退出");
  const signIn = button("登录");
  if (phase === "isolated") {
    return signIn && !signOut && location.href.startsWith(fixture.foreignBase) ? "isolated" : "";
  }
  if (phase === "offline") {
    const blocked = [...document.querySelectorAll("[role=alert]")].some(alert => button("重试", alert));
    return blocked && !heading && !approve && location.href === fixture.runLink ? "offline" : "";
  }
  if (phase === "restored" || phase === "reconnected") {
    return heading && signOut && approve && location.href === fixture.runLink ? phase : "";
  }
  if (phase === "viewer-revoked") {
    const denied = document.body.innerText.includes("当前账号没有该项目的访问权限。");
    if (denied && !heading && !approve && signOut) {
      once("check-revoked", () => {
        const path = "api/mantis-portal/hub/" + encodeURIComponent(fixture.project) + "/api/hub/v1/whoami";
        void fetch(new URL(path, fixture.base)).then(response => { window.mantisRevokedStatus = response.status; });
      });
      if (window.mantisRevokedStatus === 403) {
        signOut.click();
        return "viewer-revoked";
      }
    }
    return "";
  }
  if (phase === "expired") {
    if (signIn && !approve && !heading && location.href === fixture.runLink) {
      once("check-expired", () => {
        const hub = "api/mantis-portal/hub/" + encodeURIComponent(fixture.project) + "/api/hub/v1/whoami";
        const run = "api/runs/" + encodeURIComponent(fixture.runId);
        void Promise.all([hub, run].map(path => fetch(new URL(path, fixture.base))))
          .then(responses => { window.mantisExpiredStatuses = responses.map(response => response.status).join(","); });
      });
      if (window.mantisExpiredStatuses === "401,401") return "expired";
    }
    return "";
  }
  if ((phase === "admin-ready" || phase === "renewed") && heading && signOut && approve) return phase;
  if (phase === "desktop-logout" && signOut) {
    once("logout", () => signOut.click());
    return "";
  }
  if (phase === "desktop-logout" && signIn) return "signed-out";
  if (phase === "approve" && gate?.textContent.includes("已成功") &&
      gate.textContent.includes(fixture.accounts.admin.login) && signOut && !approve &&
      window.mantisAcceptanceStep === "approve:confirm") return "approved";
  if (signIn) {
    const role = phase === "viewer" ? "viewer" : phase === "desktop-dispatch" ? "member" : "admin";
    const account = fixture.accounts[role];
    once("sign-in", () => {
      fill(input("执行账号"), account.login);
      fill(input("密码"), account.password);
      signIn.click();
    });
    return "";
  }
  if (phase === "desktop-dispatch" && signOut) {
    const taskBoard = button("Hub 任务看板");
    if (taskBoard) once("board", () => taskBoard.click());
    const task = [...document.querySelectorAll("button")].find(element =>
      element.getAttribute("aria-label")?.startsWith("查看 ") &&
      element.getAttribute("aria-label")?.includes("Team desktop dispatch proof"));
    if (task) once("task", () => task.click());
    const dialog = document.querySelector("[role=dialog]");
    const dispatch = dialog && button("派发此任务", dialog);
    if (dispatch) once("dispatch", () => dispatch.click());
    if (dialog?.textContent.includes(fixture.runner) &&
        [...dialog.querySelectorAll("button")].some(element => element.textContent.trim().startsWith("查看运行 run-"))) {
      return "desktop-dispatched";
    }
    return "";
  }
  if (phase === "viewer" && heading && signOut && !approve) {
    once("check-readonly", () => {
      const runUrl = new URL("api/runs/" + encodeURIComponent(fixture.runId) + "/approve", fixture.base);
      void fetch(runUrl, {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ nodeId: "gate" }),
      }).then(response => { window.mantisViewerApprovalStatus = response.status; });
    });
    if (window.mantisViewerApprovalStatus === 403) {
      if (!fixture.revoke) signOut.click();
      return "viewer";
    }
  }
  if (phase === "approve" && heading) {
    const confirmation = document.querySelector("[role=dialog]");
    const confirm = confirmation && button("确认", confirmation);
    if (confirm) once("confirm", () => confirm.click());
    else if (approve && window.mantisAcceptanceStep !== "approve:confirm") once("approve", () => approve.click());
  }
  return "";
}
