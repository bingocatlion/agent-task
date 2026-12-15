// SPDX-License-Identifier: GPL-3.0-only
import { executionJson } from "../sdk";
import type { Row } from "./types";

export type ProjectCredentialInput = {
  name: string;
  kind: "token" | "username-password" | "aksk" | "custom";
  disabled: boolean;
  fields: { name: string; previousName?: string; value?: string }[];
};

type ModelCredentialInput = {
  apiKey?: string;
  apiKeyClear: boolean;
  baseUrl: string;
  models?: (Row & { id: string })[];
};

export type AccessCall =
  | { action: "listProjectCredentials"; projectId: string }
  | { action: "createProjectCredential"; projectId: string; input: ProjectCredentialInput }
  | { action: "updateProjectCredential"; projectId: string; credentialId: string; input: ProjectCredentialInput }
  | { action: "deleteProjectCredential"; projectId: string; credentialId: string }
  | { action: "listPersonalTokens" | "listUsers" | "listPlatformAdmins" }
  | { action: "createPersonalToken"; input: { name: string; expiresInDays?: number } }
  | { action: "revokePersonalToken"; tokenId: string }
  | { action: "updateModelCredential"; userId: number; provider: string; input: ModelCredentialInput }
  | { action: "setPlatformAdmin"; loginName: string; enabled: boolean };

export function accessJson<T = unknown>(call: AccessCall, signal?: AbortSignal) {
  return executionJson<T>({ operation: "access", call }, { signal });
}
