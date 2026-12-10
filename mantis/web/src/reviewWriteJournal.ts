// SPDX-License-Identifier: GPL-3.0-only
import type { HubBatchReviewInput } from "@mantis/sdk";

export type ReviewScope = readonly [hub: string, principal: string];
export type ReviewOutcome = { task_id: string; title: string; detail: string; failed: boolean };
export type PendingReviewItem = { input: HubBatchReviewInput["items"][number]; title: string };
export type PendingReview = { items: PendingReviewItem[]; confirmed: ReviewOutcome[] };

function storageKey(scope: ReviewScope, project: string) {
  return `mantis.hub.review-write.v1:${JSON.stringify([...scope, project])}`;
}

function validItem(item: PendingReviewItem) {
  const input = item?.input;
  return typeof item?.title === "string" && input && typeof input.task_id === "string" && input.task_id !== "" &&
    (input.verdict === "approve" || input.verdict === "reject") && typeof input.note === "string" &&
    (input.verdict === "approve" || input.note.trim() !== "") &&
    Number.isSafeInteger(input.expected_submission_revision) && input.expected_submission_revision > 0 &&
    typeof input.review_request_id === "string" && /^review-batch-[a-f0-9]{32}-\d{1,2}$/.test(input.review_request_id);
}

export function readPendingReview(scope: ReviewScope, project: string): PendingReview | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey(scope, project)) ?? "null") as PendingReview | null;
    if (!saved || !Array.isArray(saved.items) || !Array.isArray(saved.confirmed) || saved.items.length < 1 ||
      saved.items.length + saved.confirmed.length > 100 || !saved.items.every(validItem) ||
      !saved.confirmed.every((item) => typeof item?.task_id === "string" && typeof item.title === "string" &&
        typeof item.detail === "string" && typeof item.failed === "boolean")) return;
    return saved;
  } catch { /* The current view can still retain the original request in memory. */ }
}

export function storePendingReview(scope: ReviewScope, project: string, pending: PendingReview) {
  try {
    sessionStorage.setItem(storageKey(scope, project), JSON.stringify(pending));
  } catch { /* The current view can still retain the original request in memory. */ }
}

export function settlePendingReview(scope: ReviewScope, project: string, previous: PendingReview, pending?: PendingReview) {
  try {
    const key = storageKey(scope, project);
    // A response from an unmounted view must not overwrite a newer journal entry.
    if (sessionStorage.getItem(key) !== JSON.stringify(previous)) return;
    if (pending) sessionStorage.setItem(key, JSON.stringify(pending));
    else sessionStorage.removeItem(key);
  } catch { /* The current view still has the result in memory. */ }
}
