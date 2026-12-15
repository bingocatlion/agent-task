// SPDX-License-Identifier: GPL-3.0-only

export type DispatchAttempt = { selection: string; dispatchKey: string };
export type IssueDispatchSelection = { runnerId: string; rerun: boolean };
type SavedAttempt = { dispatchKey: string; fingerprint?: string; issue?: IssueDispatchSelection };

const hexBytes = (bytes: Uint8Array) => Array.from(bytes, value => value.toString(16).padStart(2, "0")).join("");

function savedAttempt(storageKey: string): SavedAttempt | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey) ?? "null");
    if (saved && typeof saved.dispatchKey === "string" && /^web_[a-f0-9]{32}$/.test(saved.dispatchKey)) return saved;
  } catch { /* The current view can still retry when browser storage is unavailable. */ }
}

export function pendingIssueDispatch(storageKey: string): IssueDispatchSelection | undefined {
  const issue = savedAttempt(storageKey)?.issue;
  return issue && typeof issue.runnerId === "string" && typeof issue.rerun === "boolean" ? issue : undefined;
}

export async function prepareDispatchAttempt(storageKey: string, selection: string, previous?: DispatchAttempt,
  issue?: IssueDispatchSelection): Promise<DispatchAttempt> {
  if (previous?.selection === selection) return previous;

  const fingerprint = crypto.subtle
    ? hexBytes(new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(selection))))
    : undefined;
  const saved = savedAttempt(storageKey);
  let dispatchKey = "web_" + hexBytes(crypto.getRandomValues(new Uint8Array(16)));
  if (saved && (fingerprint && saved.fingerprint === fingerprint ||
      issue && saved.issue?.runnerId === issue.runnerId && saved.issue.rerun === issue.rerun)) {
    dispatchKey = saved.dispatchKey;
  }
  if (fingerprint || issue) {
    try {
      // Save only the digest and, for issue dispatch, the Runner and mode.
      sessionStorage.setItem(storageKey, JSON.stringify({ fingerprint, dispatchKey, issue }));
    } catch { /* The current view retains the key in memory. */ }
  }
  return { selection, dispatchKey };
}

export function clearDispatchAttempt(storageKey: string, dispatchKey: string) {
  try {
    if (savedAttempt(storageKey)?.dispatchKey === dispatchKey) sessionStorage.removeItem(storageKey);
  } catch { /* Storage can be disabled. */ }
}
