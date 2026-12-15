// SPDX-License-Identifier: GPL-3.0-only
// Acceptance-only entry. Create the active run with packaged_local_dispatch.py.
async function retryButton(label: string, present: boolean) {
  for (const until = Date.now() + 225_000; Date.now() < until;) {
    const button = Array.from(document.querySelectorAll<HTMLButtonElement>("button"))
      .find(candidate => candidate.textContent?.trim() === label && candidate.getClientRects().length);
    if (present ? button && !button.disabled : !button) return button;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  throw new Error(`WKWebView recovery timed out: ${label}`);
}

async function verify() {
  (await retryButton("本地连接", true))?.click();
  for (const service of ["Runner", "Hub", "执行服务"]) {
    const label = `重试 ${service}`;
    (await retryButton(label, true))?.click();
    await retryButton(label, false);
  }
}

if (document.readyState === "loading") {
  window.addEventListener("DOMContentLoaded", () => { void verify(); }, { once: true });
} else {
  void verify();
}
