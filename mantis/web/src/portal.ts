// SPDX-License-Identifier: GPL-3.0-only
import type { HubProject } from "@mantis/sdk";
import { executionJson, webBinding } from "./execution/sdk";
import { teamPortal, webBase } from "./portal-location";
export { teamPortal, webBase } from "./portal-location";

// Keep in sync with the portal server and the native team connection preflight.
export const teamPortalProtocol = 1;
export function readPortalConfig(signal: AbortSignal) {
  return executionJson<{ protocol_version?: number; team_session: boolean; execution_site: string; console_sessions?: boolean }>(
    { operation: "getTeamPortalConfig" }, { signal },
  );
}

export function readPortalSession(signal: AbortSignal) {
  return executionJson<{
    authenticated: boolean; login?: string; projects: HubProject[]; enterprise_login: boolean;
  }>({ operation: "getTeamPortalSession" }, { signal });
}

export type PortalConsoleSession = {
  id: string;
  project: string;
  session_id: string;
  started_at: string;
  expires_at: string;
  state: "active" | "revoked" | "expired" | "inactive";
};

export function issuePortalConsoleSession(projectId: string, requestId: string, signal: AbortSignal) {
  return executionJson<{ session: PortalConsoleSession; token?: string }>(
    { operation: "issuePortalConsoleSession", projectId, requestId }, { signal },
  );
}

export function listPortalConsoleSessions(projectId: string, after: string | undefined, signal: AbortSignal) {
  return executionJson<{ sessions: PortalConsoleSession[]; next_cursor?: string }>(
    { operation: "listPortalConsoleSessions", projectId, after }, { signal },
  );
}

export function revokePortalConsoleSession(projectId: string, instanceId: string, signal: AbortSignal) {
  return executionJson<PortalConsoleSession>(
    { operation: "revokePortalConsoleSession", projectId, instanceId }, { signal },
  );
}

export async function portalSignInHref(destination: string) {
  const sdk = await webBinding();
  return sdk.teamPortalSignInHref(webBase, destination);
}

export function publicPath(path: string) {
  if (!teamPortal) return path;
  const url = new URL(path.replace(/^\//, ""), webBase + "/");
  return url.pathname + url.search + url.hash;
}
