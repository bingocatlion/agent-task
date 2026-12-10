// SPDX-License-Identifier: GPL-3.0-only
import type { HubBatchReviewInput } from "@mantis/sdk";

export type ReviewScope = readonly [hub: string, principal: string];
export type ReviewOutcome = { task_id: string; title: string; detail: string; failed: boolean };
type ReviewInput = HubBatchReviewInput["items"][number];
export type PendingReviewItem = { input: ReviewInput; title: string };
export type PendingReview = { items: PendingReviewItem[]; confirmed: ReviewOutcome[] };
export type PendingTaskReview = ReviewInput & { project: string; note: string };

function storageKey(scope: ReviewScope, project: string) {
  return `mantis.hub.review-write.v1:${JSON.stringify([...scope, project])}`;
}

function taskStorageKey(scope: ReviewScope, project: string, task: string) {
  return `mantis.hub.task-review-write.v1:${JSON.stringify([...scope, project, task])}`;
}

function validReviewInput(input: ReviewInput | undefined, keyPattern: RegExp) {
  return input && typeof input.task_id === "string" && input.task_id !== "" &&
    (input.verdict === "approve" || input.verdict === "reject") && typeof input.note === "string" &&
    (input.verdict === "approve" || input.note.trim() !== "") &&
    Number.isSafeInteger(input.expected_submission_revision) && input.expected_submission_revision > 0 &&
    typeof input.review_request_id === "string" && keyPattern.test(input.review_request_id);
}

export function readPendingReview(scope: ReviewScope, project: string): PendingReview | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey(scope, project)) ?? "null") as PendingReview | null;
    if (!saved || !Array.isArray(saved.items) || !Array.isArray(saved.confirmed) || saved.items.length < 1 ||
      saved.items.length + saved.confirmed.length > 100 || !saved.items.every((item) =>
        typeof item?.title === "string" && validReviewInput(item.input, /^review-batch-[a-f0-9]{32}-\d{1,2}$/)) ||
      !saved.confirmed.every((item) => typeof item?.task_id === "string" && typeof item.title === "string" &&
        typeof item.detail === "string" && typeof item.failed === "boolean")) return;
    return saved;
  } catch { /* The current view can still retain the original request in memory. */ }
}

export function storePendingReview(scope: ReviewScope, project: string, pending: PendingReview) {
  storeEntry(storageKey(scope, project), pending);
}

export function settlePendingReview(scope: ReviewScope, project: string, previous: PendingReview, pending?: PendingReview) {
  settleEntry(storageKey(scope, project), previous, pending);
}

export function readPendingTaskReview(scope: ReviewScope, project: string, task: string): PendingTaskReview | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(taskStorageKey(scope, project, task)) ?? "null") as PendingTaskReview | null;
    if (saved?.project === project && saved.task_id === task && validReviewInput(saved, /^review-[a-f0-9]{32}$/)) return saved;
  } catch { /* The current view can still retain the original request in memory. */ }
}

export function storePendingTaskReview(scope: ReviewScope, pending: PendingTaskReview) {
  storeEntry(taskStorageKey(scope, pending.project, pending.task_id), pending);
}

export function clearPendingTaskReview(scope: ReviewScope, previous: PendingTaskReview) {
  settleEntry(taskStorageKey(scope, previous.project, previous.task_id), previous);
}

function storeEntry(key: string, pending: PendingReview | PendingTaskReview) {
  try {
    sessionStorage.setItem(key, JSON.stringify(pending));
  } catch { /* The current view can still retain the original request in memory. */ }
}

function settleEntry(key: string, previous: PendingReview | PendingTaskReview, pending?: PendingReview) {
  try {
    // A response from an unmounted view must not overwrite a newer journal entry.
    if (sessionStorage.getItem(key) !== JSON.stringify(previous)) return;
    if (pending) sessionStorage.setItem(key, JSON.stringify(pending));
    else sessionStorage.removeItem(key);
  } catch { /* The current view still has the result in memory. */ }
}
