// SPDX-License-Identifier: GPL-3.0-only
import { executionJson } from "../sdk";
import type { Row } from "./types";

export type Preferences = Row & {
  workspaceDriver: string;
  proactiveRoles: boolean;
  proactiveSops: boolean;
  steerOnSend: boolean;
  instructions: string;
};
export type AnalyticsOrigin = "all" | "internal" | "external";

export type ScheduleCapabilities = {
  executionMode?: string;
  schedulerEnabled?: boolean;
  projectSchedulesEnabled?: boolean;
};

export type NativeProjectScheduleInput = {
  name: string;
  workflowId: string;
  runnerId: string;
  cron: string;
  enabled: boolean;
  version: number;
};

export type NativeProjectSchedule = NativeProjectScheduleInput & {
  id: string;
  projectId: string;
  nextRunAt?: string;
};

export type NativeProjectOccurrence = {
  id: { schedule: { projectId: string; scheduleId: string }; dueAt: string };
  version: number;
  workflowId: string;
  runnerId: string;
  status: "claimed" | "succeeded" | "failed" | "skipped" | "canceled";
  reason?: string;
  issueId?: string;
  taskId?: string;
  runId?: string;
  finishedAt?: string;
};

export type OperationsCall =
  | { action: "getPreferences" | "listSchedules" | "schedulerBootstrap" }
  | { action: "savePreferences"; input: Preferences }
  | { action: "listSpaces" | "getEvolutionOverview"; projectId: string }
  | { action: "createSpace"; input: { projectId: string; title: string; summary: string } }
  | { action: "saveSchedule"; input: Row & { id: string; projectId: string; name: string } }
  | { action: "runSchedule" | "deleteSchedule"; jobId: string }
  | { action: "setScheduleEnabled"; jobId: string; enabled: boolean }
  | { action: "scheduleHistory"; jobId: string; projectId?: string }
  | { action: "listNativeProjectSchedules"; projectId: string }
  | { action: "saveNativeProjectSchedule"; projectId: string; scheduleId: string; input: NativeProjectScheduleInput }
  | { action: "listNativeProjectScheduleOccurrences"; projectId: string; scheduleId: string }
  | { action: "getAnalytics"; projectId?: string; origin: AnalyticsOrigin };

export function operationsJson<T = unknown>(call: OperationsCall, signal?: AbortSignal) {
  return executionJson<T>({ operation: "operations", call }, { signal });
}

export const nativeProjectSchedules = {
  list: (projectId: string, signal: AbortSignal) =>
    operationsJson<NativeProjectSchedule[]>({ action: "listNativeProjectSchedules", projectId }, signal),
  save: (projectId: string, scheduleId: string, input: NativeProjectScheduleInput, signal?: AbortSignal) =>
    operationsJson<NativeProjectSchedule>({ action: "saveNativeProjectSchedule", projectId, scheduleId, input }, signal),
  history: (projectId: string, scheduleId: string, signal: AbortSignal) =>
    operationsJson<NativeProjectOccurrence[]>({ action: "listNativeProjectScheduleOccurrences", projectId, scheduleId }, signal),
};
