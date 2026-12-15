// SPDX-License-Identifier: GPL-3.0-only
import { webBase } from "../../portal";
import { embeddedExecution } from "../desktop";
import { executionJson, webBinding } from "../sdk";
import type { Row } from "./types";

export type BotInput = {
  projectId: string; name: string; channel: string; botId: string; secret: string;
  enabled: boolean; interactionEnabled: boolean; configVersion?: number; tenantKey?: string; targetId?: string;
};
export type ConnectorInput = {
  name: string; type: string; endpoint: string; enabled: boolean; clearSecret: boolean;
  secret?: { token: string; authType: string };
};

export type ConnectionsCall =
  | { action: "listBots"; projectId: string }
  | { action: "createBot"; input: BotInput }
  | { action: "updateBot"; id: string; input: BotInput }
  | { action: "deleteBot" | "listBotSessions"; id: string }
  | { action: "listConnectorTypes" | "listConnectors" }
  | { action: "createConnector"; input: ConnectorInput }
  | { action: "updateConnector"; id: string; input: ConnectorInput }
  | { action: "checkConnector" | "deleteConnector"; id: string }
  | { action: "authorizeConnector"; kind: string; id: string }
  | { action: "gitHubStatus" | "gongfengStatus" }
  | { action: "configureGitHub"; clientId: string }
  | { action: "startGitHubDeviceGrant" }
  | { action: "pollGitHubDeviceGrant"; flowId: string }
  | { action: "syncStatus" | "startSync" }
  | { action: "saveSyncSettings"; input: Row & { autoSyncEnabled: boolean; autoSyncIntervalSec: number } }
  | { action: "getPublicAddress" | "clearPublicAddress" | "listPlatformAccounts" }
  | { action: "setPublicAddress"; value: string }
  | { action: "createPlatformAccount"; input: { loginName: string; password: string; admin: boolean } }
  | { action: "resetPlatformAccountPassword"; userId: number; password: string };

export function connectionsJson<T = unknown>(call: ConnectionsCall, signal?: AbortSignal) {
  return executionJson<T>({ operation: "connections", call }, { signal });
}

export type NotificationCall =
  | { action: "listDeliveries"; projectId: string }
  | { action: "listBindings" }
  | { action: "revokeBinding"; id: string }
  | { action: "verifyTarget"; id: string; targetId: string; requestId: string }
  | { action: "confirmTenant"; id: string; input: { tenantKey: string; configVersion: number } }
  | { action: "deliveryAction"; projectId: string; deliveryId: string; kind: "retry" | "confirm"; requestId: string; expectedGeneration: string };

export function notificationJson<T = unknown>(call: NotificationCall, signal?: AbortSignal) {
  return executionJson<T>({ operation: "notifications", call }, { signal });
}

export async function gongfengAuthorizationHref() {
  if (embeddedExecution) return undefined;
  const sdk = await webBinding();
  return sdk.gongfengAuthorizationHref(webBase);
}
