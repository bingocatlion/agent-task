// SPDX-License-Identifier: GPL-3.0-only
import type { Project } from "@mantis/sdk";
import type { Session } from "../api";

export type Scope = { project: string; projects: Project[]; session: Session };
export type Row = Record<string, unknown>;
export type Asset = Row & { id: string; name: string; projectId?: string };
export const text = (value: unknown): string => typeof value === "string" ? value : typeof value === "number" ? String(value) : "";
export const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter(item => typeof item === "string") : [];
export const object = (value: unknown): Row => value && typeof value === "object" && !Array.isArray(value) ? value as Row : {};
export const asRows = (value: unknown): Row[] => Array.isArray(value) ? value.filter(item => item && typeof item === "object") : [];
export const pathId = encodeURIComponent;

export function assetId() {
  return "asset-" + Array.from(crypto.getRandomValues(new Uint8Array(12)), byte => byte.toString(16).padStart(2, "0")).join("");
}
