// SPDX-License-Identifier: GPL-3.0-only
import type { Project } from "@mantis/sdk";
import { client } from "../api";
import type { Session } from "../api";

export type Scope = { project: string; projects: Project[]; session: Session };
export type Row = Record<string, unknown>;
export type Asset = Row & { id: string; name: string; projectId?: string };
export type Method = "POST" | "PUT" | "DELETE";
export const text = (value: unknown): string => typeof value === "string" ? value : typeof value === "number" ? String(value) : "";
export const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter(item => typeof item === "string") : [];
export const object = (value: unknown): Row => value && typeof value === "object" && !Array.isArray(value) ? value as Row : {};
export const asRows = (value: unknown): Row[] => Array.isArray(value) ? value.filter(item => item && typeof item === "object") : [];
export const pathId = encodeURIComponent;

export const get = <T,>(path: string, signal?: AbortSignal, query?: Record<string, string | undefined>) =>
  client.http.json<T>(path, { signal, query });
export const send = <T = unknown,>(path: string, method: Method, json?: unknown, query?: Record<string, string | undefined>) =>
  client.http.json<T>(path, { method, json, query });

export function assetId() {
  return "asset-" + Array.from(crypto.getRandomValues(new Uint8Array(12)), byte => byte.toString(16).padStart(2, "0")).join("");
}

export async function upload(path: string, files: File[]) {
  const body = new FormData();
  files.forEach(file => body.append("files", file));
  const response = await fetch(path, { method: "POST", body, credentials: "same-origin" });
  if (!response.ok) {
    const value = await response.json().catch(() => null);
    throw new Error(text(value?.error) || String(response.status));
  }
}
